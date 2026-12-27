//! The shapes fixtures' wire types and their domain layers, a module per
//! package, each referencing the others' types.
// What `angzarr_embedded::include_generated!()` writes, which the pinned
// angzarr-embedded does not have.
include!(concat!(env!("OUT_DIR"), "/angzarr.rs"));

#[cfg(test)]
mod roundtrip;
