//! The json fixture's types and their proto3 JSON. The tests cross-check with the
//! descriptor set that the build leaves beside them (`angzarr.descriptors`).

fn main() -> Result<(), angzarr_build::BuildError> {
    angzarr_build::Generation::new()
        .include("../../../../angzarr-codegen/tests/fixtures")
        .proto("json/v1/json.proto")
        .json()
        .wire_only()
        .generate()
}
