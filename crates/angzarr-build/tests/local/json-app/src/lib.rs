//! The json fixture's wire types, and their proto3 JSON.
// What `angzarr_embedded::include_generated!()` writes, which the pinned
// angzarr-embedded does not have.
include!(concat!(env!("OUT_DIR"), "/angzarr.rs"));

#[cfg(test)]
mod tests;
