//! The generated registration (ruling R9; IoC audit F23): per component of
//! the application, `register_<component>(registry, implementation)`,
//! which registers its adapter over the implementation the host hands it,
//! built with whatever that implementation depends on (a client, a
//! configuration); and `register(registry)`, which registers every one of
//! them over its first implementation, `Default<Component>`, built by its
//! `Default`. A host that needs one component built otherwise calls that
//! component's function, and the others', itself; nothing generated builds
//! a dependency for it.
//!
//! An aggregate's and a process manager's implementation is handed over as
//! a factory (`impl Fn() -> I`), since the kernel builds a fresh state per
//! stream; a policy's and a projector's as the value itself, since one
//! instance serves them all. Each is registered with its generated
//! descriptor (the proto is the only declaration), from a table private to
//! the file, so the file needs nothing else included.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::common::snake;
use crate::error::CodegenError;
use crate::model::{Component, ComponentKind};
use crate::rust::{RUNTIME, ident, root};
use crate::scaffold::{Generation, application, file, home};

/// The generated registration of every component of the application
/// declared in `files`, each with its generated descriptor at
/// `rules_version`, the `remote` aggregates (served by a child process)
/// left to the host; every interface in `crate::domain`.
pub fn register(
    descriptor_set: &[u8],
    files: &[&str],
    remote: &[&str],
    rules_version: &str,
) -> Result<String, CodegenError> {
    register_with(descriptor_set, files, remote, rules_version, &[])
}

/// [`register`], each component's interface read in its package's domain
/// layer at the Rust path `domain` names for it (`crate::domain` for a
/// package it does not name), as `adapters_with` reads them.
pub fn register_with(
    descriptor_set: &[u8],
    files: &[&str],
    remote: &[&str],
    rules_version: &str,
    domain: &[(&str, &str)],
) -> Result<String, CodegenError> {
    crate::Paths::of(&[], domain)?;
    let keep =
        |c: &Component| c.kind == ComponentKind::Policy || !remote.contains(&c.aggregate.as_str());
    let kept = Kept {
        keep: &keep,
        generation: Generation::Ordinary,
    };
    registration(descriptor_set, files, rules_version, &kept, domain)
}

/// The generated registration of the components of `files` named in
/// `names` alone (by [`crate::component_name`]): what an application's
/// host config lists in process.
pub fn register_only(
    descriptor_set: &[u8],
    files: &[&str],
    names: &[&str],
    rules_version: &str,
) -> Result<String, CodegenError> {
    let keep = |c: &Component| names.contains(&c.component_name.as_str());
    let kept = Kept {
        keep: &keep,
        generation: Generation::Ordinary,
    };
    registration(descriptor_set, files, rules_version, &kept, &[])
}

/// The registration of the policies declared in `files` alone, each with
/// its generated descriptor at `rules_version`, its interface in the wiring
/// layer, `crate::domain` (decision 14.153, [`crate::policies`]).
pub(crate) fn policies(
    descriptor_set: &[u8],
    files: &[&str],
    rules_version: &str,
) -> Result<String, CodegenError> {
    let kept = Kept {
        keep: &|_| true,
        generation: Generation::PoliciesAlone,
    };
    registration(descriptor_set, files, rules_version, &kept, &[])
}

/// Which components of `files` a registration registers: those its
/// generation generates ([`application`], or every policy in a generation
/// of policies alone) that `keep` keeps.
struct Kept<'a> {
    keep: &'a dyn Fn(&Component) -> bool,
    generation: Generation,
}

/// The name of the private table of the kept components' descriptors.
const TABLE: &str = "REGISTER_DESCRIPTORS";

/// The registration of each kept component, and `register`, all of them
/// over their first implementations.
fn registration(
    descriptor_set: &[u8],
    files: &[&str],
    rules_version: &str,
    Kept { keep, generation }: &Kept,
    domain: &[(&str, &str)],
) -> Result<String, CodegenError> {
    let (components, descriptors): (Vec<Component>, Vec<crate::descriptor::Descriptor>) =
        crate::descriptor::build(descriptor_set, files, rules_version)?
            .into_iter()
            .unzip();
    let generated = match generation {
        Generation::Ordinary => {
            application(&components, &crate::model::pool_components(descriptor_set)?)
        }
        Generation::PoliciesAlone => (components.iter())
            .filter(|c| c.kind == ComponentKind::Policy)
            .collect(),
    };
    let kept: Vec<&Component> = generated.into_iter().filter(|c| keep(c)).collect();
    crate::scaffold::one_policy_of_each_name(&kept)?;
    let table = (!kept.is_empty()).then(|| {
        let table = format_ident!("{TABLE}");
        let entries = descriptors
            .iter()
            .filter(|d| kept.iter().any(|c| c.component_name == d.name))
            .map(|d| {
                let name = &d.name;
                let bytes = proc_macro2::Literal::byte_string(&d.encoded);
                quote!((#name, #bytes))
            });
        quote! {
            /// Each registered component's generated descriptor, by its name.
            const #table: &[(&str, &[u8])] = &[#(#entries),*];
        }
    });
    let codec = match generation {
        Generation::Ordinary => {
            let layers = (kept.iter())
                .map(|c| Ok(home(c, &components, *generation)?.path(domain).to_string()))
                .collect::<Result<Vec<_>, CodegenError>>()?;
            Some(codec(&layers))
        }
        Generation::PoliciesAlone => None,
    };
    let first = everything(&kept, rules_version, codec.is_some());
    let registers = kept
        .iter()
        .map(|c| {
            let layer = home(c, &components, *generation)?.path(domain);
            Ok(one(c, layer, rules_version))
        })
        .collect::<Result<Vec<_>, CodegenError>>()?;
    let source = file(quote! {
        #first
        #codec
        #(#registers)*
        #table
    });
    Ok(crate::headed(
        ".rs",
        format!(
            "// @generated by angzarr-codegen from {}. Do not edit.\n\n{source}",
            files.join(", ")
        ),
    ))
}

/// `codec()`, the application's codec: every message of each domain layer
/// at `layers` (each once), through the layer's `codec_messages`.
fn codec(layers: &[String]) -> TokenStream {
    let root = root();
    let mut distinct: Vec<&String> = Vec::new();
    for layer in layers {
        if !distinct.contains(&layer) {
            distinct.push(layer);
        }
    }
    // Each layer's messages added in turn, the first's to a codec that
    // knows none.
    let known = distinct
        .into_iter()
        .fold(quote!(#root::MessageCodec::new()), |codec, layer| {
            let layer: syn::Path = syn::parse_str(layer).expect("a path that parses");
            quote!(#layer::codec_messages(#codec))
        });
    let doc = [
        " The application's codec: every message its components' domain layers".to_string(),
        " declare, each its domain type, by type URL. `register` hands it to the".to_string(),
        " registry, which decodes through it, once, each event a call reads back".to_string(),
        " from the store; a host hands it to each byte transport it wires in.".to_string(),
    ];
    quote! {
        #(#[doc = #doc])*
        pub fn codec() -> #root::MessageCodec {
            #known
        }
    }
}

/// `register`, every kept component over its first implementation, and,
/// when the generation has one (`coded`), the application's codec.
fn everything(kept: &[&Component], rules_version: &str, coded: bool) -> TokenStream {
    let root = root();
    let calls = kept.iter().map(|component| {
        let function = function(component);
        let module = format_ident!("{}", component.default_module());
        let default = format_ident!("{}", component.default_impl());
        let first = quote!(crate::#module::#default);
        match component.kind {
            ComponentKind::Aggregate | ComponentKind::ProcessManager => {
                quote!(#function(registry, <#first>::default)?;)
            }
            ComponentKind::Policy | ComponentKind::Projector => {
                quote!(#function::<#first>(registry, ::core::default::Default::default())?;)
            }
        }
    });
    // Every aggregate remote leaves the body empty: the registry is still
    // taken, for one signature, and bound so the build warns of nothing.
    let unused = (kept.is_empty() && !coded).then(|| quote!(let _ = registry;));
    let codec = coded.then(|| quote!(registry.codec(codec());));
    let doc = [
        format!(" Registers every component of the project with {RUNTIME}, which dispatches"),
        " each through angzarr-router, over its first implementation".to_string(),
        " (`Default<Component>`), built by its `Default`: an application calls this".to_string(),
        " once, at startup. One whose implementation depends on something the host".to_string(),
        " builds is registered by its own `register_<component>` instead. Each is".to_string(),
        " registered with its generated descriptor, built from its protos at this".to_string(),
        format!(" build's version, {rules_version:?}: the proto is its only declaration."),
        " Refused as the registry refuses a component: one registered twice, say.".to_string(),
    ];
    quote! {
        #(#[doc = #doc])*
        pub fn register(registry: &mut #root::Registry) -> ::core::result::Result<(), #root::Misconfigured> {
            #unused
            #codec
            #(#calls)*
            ::core::result::Result::Ok(())
        }
    }
}

/// `register_<component>`, its name the component's stem in snake case.
fn function(component: &Component) -> syn::Ident {
    format_ident!("register_{}", snake(&component.name))
}

/// `register_<component>(registry, implementation)`: the component's
/// adapter over `implementation`, registered with its descriptor, bound by
/// its interface in the layer at the Rust path `layer` (its [`home`]'s).
fn one(component: &Component, layer: &str, rules_version: &str) -> TokenStream {
    let root = root();
    let function = function(component);
    let name = ident(&component.name);
    let layer: syn::Path = syn::parse_str(layer).expect("a path that parses");
    let table = format_ident!("{TABLE}");
    let component_name = &component.component_name;
    let descriptor = quote!(#root::GeneratedDescriptors::descriptor(#table, #component_name)?);
    let anchor = component.anchor.full_name();
    let adapter = quote!(crate::adapters::#name);
    let interface = quote!(#layer::#name).to_string().replace(' ', "");
    let (parameter, registration, built) = match component.kind {
        ComponentKind::Aggregate | ComponentKind::ProcessManager => (
            quote!(implementation: impl Fn() -> I + ::core::marker::Send + ::core::marker::Sync + 'static),
            match component.kind {
                ComponentKind::Aggregate => quote!(
                    registry.aggregate::<#adapter<I>>(#descriptor, move || #adapter(implementation()))?;
                ),
                _ => quote!(
                    registry.process_manager::<#adapter<I>>(#descriptor, move || #adapter(implementation()))?;
                ),
            },
            [
                format!(" adapter over an implementation of `{interface}`, which"),
                " `implementation` builds for each stream, with whatever it depends on."
                    .to_string(),
            ],
        ),
        ComponentKind::Policy | ComponentKind::Projector => (
            quote!(implementation: I),
            match component.kind {
                ComponentKind::Policy => {
                    quote!(registry.policy(#descriptor, #adapter(implementation))?;)
                }
                _ => quote!(registry.projector(#descriptor, #adapter(implementation))?;),
            },
            [
                format!(" adapter over `implementation`, an implementation of `{interface}`,"),
                " built with whatever it depends on.".to_string(),
            ],
        ),
    };
    let [over, built] = built;
    let doc = [
        format!(" Registers `{component_name}` (`{anchor}`) with {RUNTIME}: its"),
        over,
        built,
        format!(" Its descriptor is the generated one, at {rules_version:?}. Refused as the"),
        " registry refuses a component: one registered twice, say.".to_string(),
    ];
    quote! {
        #(#[doc = #doc])*
        pub fn #function<I: #layer::#name>(
            registry: &mut #root::Registry,
            #parameter,
        ) -> ::core::result::Result<(), #root::Misconfigured> {
            #registration
            ::core::result::Result::Ok(())
        }
    }
}
