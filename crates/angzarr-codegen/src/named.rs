//! Whether Rust has a name for what the protos declare: what the build will refuse, asked of
//! a descriptor set before prost makes its types of it and before a project is written.

use prost_reflect::{EnumDescriptor, MessageDescriptor};

use crate::error::{CodegenError, ProtoError, UseError};
use crate::model::Component;

/// Refuses what `files` declare by a name that prost can make none of: a package, a message,
/// a field, a oneof, an enum or a value without a letter ([`ProtoError::NoLetter`]). prost
/// itself ends in a panic there, so this is asked before it.
pub fn prost_names(descriptor_set: &[u8], files: &[&str]) -> Result<(), CodegenError> {
    let pool = crate::model::decode(descriptor_set)?;
    for name in files {
        let file = pool
            .get_file_by_name(name)
            .ok_or_else(|| UseError::FileNotInSet {
                file: name.to_string(),
            })?;
        let package = file.package_name();
        if !package.is_empty() {
            let mut parts = package.split('.');
            parts.try_for_each(|part| lettered(package, part, name))?;
        }
        file.messages().try_for_each(|m| whole(&m))?;
        file.enums().try_for_each(|e| values(&e))?;
    }
    Ok(())
}

/// Refuses what `files` declare by a name that the build of a crate with these protos will
/// refuse: [`prost_names`]' and those that the domain layer and the adapters cannot have.
pub fn rust_names(descriptor_set: &[u8], files: &[&str]) -> Result<(), CodegenError> {
    prost_names(descriptor_set, files)?;
    // Wherever each package is: only the names are asked for.
    let read = crate::files_read(descriptor_set)?;
    let paths: Vec<(&str, &str)> = (read.iter())
        .map(|file| (file.package.as_str(), "crate::somewhere"))
        .collect();
    crate::markup_domain_with(descriptor_set, files, &paths, &paths)?;
    crate::adapters_with(descriptor_set, files, &[], &paths)?;
    Ok(())
}

/// `message`, all that is declared in it included.
fn whole(message: &MessageDescriptor) -> Result<(), ProtoError> {
    if message.is_map_entry() {
        return Ok(());
    }
    message_lettered(message)?;
    message.child_enums().try_for_each(|e| values(&e))?;
    message.child_messages().try_for_each(|m| whole(&m))
}

/// `message`, its fields and its choices.
pub(crate) fn message_lettered(message: &MessageDescriptor) -> Result<(), ProtoError> {
    let file = message.parent_file();
    lettered(message.full_name(), message.name(), file.name())?;
    for field in message.fields() {
        lettered(field.full_name(), field.name(), file.name())?;
    }
    for oneof in message.oneofs().filter(|o| !o.is_synthetic()) {
        lettered(oneof.full_name(), oneof.name(), file.name())?;
    }
    Ok(())
}

/// `e` and its values.
fn values(e: &EnumDescriptor) -> Result<(), ProtoError> {
    let file = e.parent_file();
    lettered(e.full_name(), e.name(), file.name())?;
    e.values()
        .try_for_each(|v| lettered(v.full_name(), v.name(), file.name()))
}

/// Refuses `declared`, of `file`, where `name`, what it is called by, has no letter and no
/// digit.
pub(crate) fn lettered(declared: &str, name: &str, file: &str) -> Result<(), ProtoError> {
    match name.trim_matches('_').is_empty() {
        true => Err(ProtoError::NoLetter {
            declared: declared.to_string(),
            file: file.to_string(),
        }),
        false => Ok(()),
    }
}

/// Refuses a component whose name its generated items cannot have: one of no letter, one
/// that begins as a variable does, and one of Rust's own types.
pub(crate) fn component_named(component: &Component) -> Result<(), ProtoError> {
    let (marker, name) = (&component.marker, &component.name);
    let file = marker.parent_file();
    lettered(marker.full_name(), name, file.name())?;
    let first = name.trim_start_matches('_');
    if first.starts_with(|c: char| c.is_ascii_lowercase()) {
        return Err(ProtoError::ComponentLowerCase {
            component: marker.full_name().to_string(),
            file: file.name().to_string(),
        });
    }
    if crate::rust::OF_RUST.contains(&name.as_str()) {
        return Err(ProtoError::ReservedName {
            message: marker.full_name().to_string(),
            name: name.clone(),
        });
    }
    Ok(())
}
