//! The wire types, the markup domain layer, the adapters, the descriptors,
//! register() and the components' names, generated from the kinds fixture proto into
//! OUT_DIR.

use file_system::{Fs, Os, Perms};
use os::Mode;

const PROTOS: &[&str] = &["kinds/v1/kinds.proto"];
fn main() -> Result<(), angzarr_build::BuildError> {
    // The spec's protos, at the workspace's one pin of `angzarr-project`.
    let spec = angzarr_project::proto_dir().display().to_string();
    // The fixtures, and angzarr's protos from the spec, whose options.proto
    // angzarr-proto's copy can trail.
    let includes =
        &angzarr_build::Includes::vendored(&["../angzarr-codegen/tests/fixtures"], &spec);
    // The components' names, for the code written by hand: the policy it
    // writes in place of the generated one takes the generated one's.
    let names: String = angzarr_build::component_names(PROTOS, includes)?
        .into_iter()
        .map(|c| {
            let constant = c
                .component
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_uppercase();
            format!("pub const {constant}: &str = {:?};\n", c.name)
        })
        .collect();
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));
    let fs = Os::new(os::host(), &out).expect("OUT_DIR is a directory");
    fs.write_atomic(
        &out.join("names.rs"),
        names.as_bytes(),
        Perms::KeepOr(Mode::FILE),
    )
    .expect("names.rs is written");
    angzarr_build::wire(PROTOS, includes)?;
    angzarr_build::markup_domain(PROTOS, includes, &[("kinds.v1", "crate::wire")])?;
    angzarr_build::adapters(PROTOS, includes, &[])?;
    angzarr_build::descriptors(PROTOS, includes, &[])?;
    angzarr_build::register(PROTOS, includes, &[])
}
