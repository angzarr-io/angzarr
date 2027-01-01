//! What a host gives an application its components by: the generated
//! `Components`, a plain struct with a field for each, which holds the
//! implementation that the host built, with whatever it depends on. Nothing
//! generated builds one for it.
//!
//! Each is registered through its adapter, with its generated descriptor (the
//! proto is the only declaration), so an adapter may be given alone as well: over
//! another implementation, or, for a policy, a reactor or a projector, once more
//! under a name of its own (`Registry::with_name`). An aggregate's streams each
//! start from a copy of its value; any other component is the one value for all.
//!
//! The descriptors are in a table private to the file, so the file needs nothing
//! else included.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::common::snake;
use crate::error::CodegenError;
use crate::model::{Component, ComponentKind};
use crate::rust::{ident, printed, root};
use crate::scaffold::{Generation, application, home};

/// The generated registration of every component of the application
/// declared in `files`, each with its generated descriptor at
/// `program_version`, the `remote` aggregates (served by a child process)
/// left to the host; every interface in `crate::domain`.
pub fn register(
    descriptor_set: &[u8],
    files: &[&str],
    remote: &[&str],
    program_version: &str,
) -> Result<String, CodegenError> {
    register_with(descriptor_set, files, remote, program_version, &[])
}

/// [`register`], each component's interface read in its package's domain
/// layer at the Rust path `domain` names for it (`crate::domain` for a
/// package it does not name), as `adapters_with` reads them.
pub fn register_with(
    descriptor_set: &[u8],
    files: &[&str],
    remote: &[&str],
    program_version: &str,
    domain: &[(&str, &str)],
) -> Result<String, CodegenError> {
    let paths = crate::Paths::of(&[], domain)?;
    let keep =
        |c: &Component| c.kind == ComponentKind::Policy || !remote.contains(&c.aggregate.as_str());
    let kept = Kept {
        keep: &keep,
        generation: Generation::Ordinary,
    };
    registration(descriptor_set, files, program_version, &kept, &paths)
}

/// The generated registration of the components of `files` named in
/// `names` alone (by [`crate::component_name`]): what an application's
/// host config lists in process; each interface read as [`register_with`]
/// reads it.
pub fn register_only(
    descriptor_set: &[u8],
    files: &[&str],
    names: &[&str],
    program_version: &str,
    domain: &[(&str, &str)],
) -> Result<String, CodegenError> {
    let paths = crate::Paths::of(&[], domain)?;
    let keep = |c: &Component| names.contains(&c.component_name.as_str());
    let kept = Kept {
        keep: &keep,
        generation: Generation::Ordinary,
    };
    registration(descriptor_set, files, program_version, &kept, &paths)
}

/// The registration of the policies and reactors declared in `files` alone, but for
/// those of `by_hand`, each with
/// its generated descriptor at `program_version`, its interface in the wiring
/// layer, `crate::domain` (decision 14.153, [`crate::policies`]).
pub(crate) fn policies(
    descriptor_set: &[u8],
    files: &[&str],
    by_hand: &[&str],
    program_version: &str,
) -> Result<String, CodegenError> {
    let kept = Kept {
        keep: &|c| !by_hand.contains(&c.component_name.as_str()),
        generation: Generation::PoliciesAlone,
    };
    registration(
        descriptor_set,
        files,
        program_version,
        &kept,
        &crate::Paths::of(&[], &[])?,
    )
}

/// Which components of `files` a registration registers: those its
/// generation generates ([`application`], or every policy and reactor in a
/// generation of policies alone) that `keep` keeps.
struct Kept<'a> {
    keep: &'a dyn Fn(&Component) -> bool,
    generation: Generation,
}

/// The name of the private table of the kept components' descriptors.
const TABLE: &str = "REGISTER_DESCRIPTORS";

/// The registration of each kept component, and `Components`, all of them.
fn registration(
    descriptor_set: &[u8],
    files: &[&str],
    program_version: &str,
    Kept { keep, generation }: &Kept,
    paths: &crate::Paths,
) -> Result<String, CodegenError> {
    let (components, descriptors): (Vec<Component>, Vec<crate::descriptor::Descriptor>) =
        crate::descriptor::build(descriptor_set, files, program_version)?
            .into_iter()
            .unzip();
    let generated = match generation {
        Generation::Ordinary => application(&components),
        Generation::PoliciesAlone => components.iter().filter(|c| c.is_wired()).collect(),
    };
    // An ingester is given to no registry: it runs beside a coordinator of its own.
    let given = |c: &&Component| c.kind != ComponentKind::Ingester && keep(c);
    let kept: Vec<&Component> = generated.into_iter().filter(given).collect();
    crate::scaffold::one_component_of_each_name(&kept)?;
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
    let all = everything(&kept);
    let registers = kept
        .iter()
        .map(|c| {
            let layer = home(c, &components, *generation).layer(paths);
            one(c, &layer)
        })
        .collect::<Vec<_>>();
    let source = printed(quote! {
        #all
        #(#registers)*
        #table
    })?;
    Ok(crate::headed(
        ".rs",
        format!(
            "// @generated by angzarr-codegen from {}. Do not edit.\n\n{source}",
            files.join(", ")
        ),
    ))
}

/// `Components`: a field for each of `kept`, named after it.
fn everything(kept: &[&Component]) -> TokenStream {
    let root = root();
    let (fields, given): (Vec<TokenStream>, Vec<TokenStream>) = kept
        .iter()
        .map(|component| {
            let name = ident(&component.name);
            let field = ident(&snake(&component.name));
            let module = format_ident!("{}", component.default_module());
            let default = format_ident!("{}", component.default_impl());
            let doc = format!(" `{}`.", component.component_name);
            (
                quote!(#[doc = #doc] pub #field: crate::#module::#default),
                quote!(registry.with(crate::adapters::#name(self.#field))?;),
            )
        })
        .unzip();
    // Where every aggregate is remote nothing is registered.
    let unused = (kept.is_empty()).then(|| quote!(let _ = registry;));
    quote! {
        /// The components of this crate, each the value that the host built: what
        /// its application is given (`Registry::with`). One given alone, over another
        /// implementation or under a name of its own, is its adapter
        /// (`adapters::<Component>(value)`).
        pub struct Components {
            #(#fields,)*
        }

        impl #root::Register for Components {
            fn register(self, registry: &mut #root::Registry) -> ::core::result::Result<(), #root::Misconfigured> {
                #unused
                #(#given)*
                ::core::result::Result::Ok(())
            }
        }
    }
}

/// The registration of `component`'s adapter with its descriptor, its interface in
/// the layer at `layer` (its [`home`]'s).
fn one(component: &Component, layer: &TokenStream) -> TokenStream {
    let root = root();
    let name = ident(&component.name);
    let table = format_ident!("{TABLE}");
    let declared = &component.component_name;
    let descriptor = quote!(#root::GeneratedDescriptors::descriptor(#table, #declared)?);
    let call = match component.kind {
        ComponentKind::Aggregate => {
            return quote! {
                impl<I: #layer::#name> #root::Register for crate::adapters::#name<I> {
                    fn register(self, registry: &mut #root::Registry) -> ::core::result::Result<(), #root::Misconfigured> {
                        registry.aggregate(#descriptor, move || self.clone())?;
                        ::core::result::Result::Ok(())
                    }
                }
            };
        }
        ComponentKind::Policy => quote!(policy),
        ComponentKind::Projector => quote!(projector),
        ComponentKind::Reactor if component.idempotent => quote!(idempotent_reactor),
        ComponentKind::Reactor => quote!(reactor),
        ComponentKind::Ingester => unreachable!("an ingester is given to no registry"),
    };
    quote! {
        impl<I: #layer::#name> #root::Register for crate::adapters::#name<I> {
            fn register(self, registry: &mut #root::Registry) -> ::core::result::Result<(), #root::Misconfigured> {
                #root::RegisterAs::register_as(self, #declared, registry)
            }
        }
        impl<I: #layer::#name> #root::RegisterAs for crate::adapters::#name<I> {
            fn register_as(self, name: &str, registry: &mut #root::Registry) -> ::core::result::Result<(), #root::Misconfigured> {
                let descriptor = #root::v1::ComponentDescriptor {
                    name: name.to_string(),
                    ..#descriptor
                };
                registry.#call(descriptor, self)?;
                ::core::result::Result::Ok(())
            }
        }
    }
}
